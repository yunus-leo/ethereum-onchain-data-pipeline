with source as (

    select
        block_hash,
        block_number,
        parent_hash,
        block_timestamp,
        gas_limit,
        gas_used,
        base_fee_per_gas

    from {{ source('ethereum_raw', 'blocks') }}

),

prepared as (

    select
        block_hash,
        block_number,
        parent_hash,
        block_timestamp,

        {% if target.type == 'bigquery' %}
            date(block_timestamp) as block_date_utc,
            safe_cast(base_fee_per_gas as bignumeric) as base_fee_per_gas,
            safe_divide(
                cast(gas_used as bignumeric),
                cast(gas_limit as bignumeric)
            ) as gas_utilization_ratio
        {% else %}
            (block_timestamp at time zone 'UTC')::date
                as block_date_utc,
            base_fee_per_gas,
            case
                when gas_limit > 0
                then gas_used::numeric / gas_limit
                else null
            end as gas_utilization_ratio
        {% endif %},

        gas_limit,
        gas_used

    from source

)

select
    block_hash,
    block_number,
    parent_hash,
    block_timestamp,
    block_date_utc,
    gas_limit,
    gas_used,
    base_fee_per_gas,
    gas_utilization_ratio

from prepared

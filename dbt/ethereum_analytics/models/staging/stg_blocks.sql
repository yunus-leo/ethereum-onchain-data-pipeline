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

)

select
    block_hash,
    block_number,
    parent_hash,
    block_timestamp,

    (block_timestamp AT TIME ZONE 'UTC')::date
        as block_date_utc,

    gas_limit,
    gas_used,
    base_fee_per_gas,

    case
        when gas_limit > 0
        then gas_used::numeric / gas_limit
        else null
    end as gas_utilization_ratio

from source
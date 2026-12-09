with source as (

    select
        transaction_hash,
        block_hash,
        block_number,
        transaction_index,
        from_address,
        to_address,
        value_wei,
        gas_limit,
        gas_price_wei,
        nonce,
        transaction_type

    from {{ source('ethereum_raw', 'transactions') }}

),

prepared as (

    select
        transaction_hash,
        block_hash,
        block_number,
        transaction_index,

        lower(from_address) as from_address,
        lower(to_address) as to_address,

        {% if target.type == 'bigquery' %}

            safe_cast(value_wei as bignumeric) as value_wei,

            safe_divide(
                safe_cast(value_wei as bignumeric),
                cast('1000000000000000000' as bignumeric)
            ) as value_eth,

            safe_cast(gas_limit as bignumeric) as gas_limit,
            safe_cast(gas_price_wei as bignumeric) as gas_price_wei,

            safe_divide(
                safe_cast(gas_price_wei as bignumeric),
                cast('1000000000' as bignumeric)
            ) as gas_price_gwei,

        {% else %}

            value_wei,

            value_wei / 1000000000000000000::numeric
                as value_eth,

            gas_limit,
            gas_price_wei,

            gas_price_wei / 1000000000::numeric
                as gas_price_gwei,

        {% endif %}

        nonce,
        transaction_type

    from source

)

select *
from prepared

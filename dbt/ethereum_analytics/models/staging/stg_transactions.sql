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

)

select
    transaction_hash,
    block_hash,
    block_number,
    transaction_index,

    lower(from_address) as from_address,
    lower(to_address) as to_address,

    value_wei,

    value_wei / 1000000000000000000::numeric
        as value_eth,

    gas_limit,
    gas_price_wei,

    gas_price_wei / 1000000000::numeric
        as gas_price_gwei,

    nonce,
    transaction_type

from source
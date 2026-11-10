with source as (

    select
        transaction_hash,
        block_hash,
        block_number,
        status,
        gas_used,
        effective_gas_price_wei,
        contract_address

    from {{ source('ethereum_raw', 'receipts') }}

)

select
    transaction_hash,
    block_hash,
    block_number,

    status,

    case
        when status = 1 then 'success'
        when status = 0 then 'failed'
        else 'unknown'
    end as transaction_status,

    gas_used,
    effective_gas_price_wei,

    effective_gas_price_wei / 1000000000::numeric
        as effective_gas_price_gwei,

    gas_used::numeric * effective_gas_price_wei
        as transaction_fee_wei,

    lower(contract_address) as contract_address

from source
{% if target.type == 'bigquery' %}

with numeric_values as (

    select
        'blocks' as source_table,
        block_hash as record_id,
        'base_fee_per_gas' as column_name,
        base_fee_per_gas as raw_value
    from {{ source('ethereum_raw', 'blocks') }}

    union all

    select
        'transactions',
        transaction_hash,
        'value_wei',
        value_wei
    from {{ source('ethereum_raw', 'transactions') }}

    union all

    select
        'transactions',
        transaction_hash,
        'gas_limit',
        gas_limit
    from {{ source('ethereum_raw', 'transactions') }}

    union all

    select
        'transactions',
        transaction_hash,
        'gas_price_wei',
        gas_price_wei
    from {{ source('ethereum_raw', 'transactions') }}

    union all

    select
        'receipts',
        transaction_hash,
        'effective_gas_price_wei',
        effective_gas_price_wei
    from {{ source('ethereum_raw', 'receipts') }}

)

select
    source_table,
    record_id,
    column_name,
    raw_value

from numeric_values

where raw_value is not null
  and safe_cast(trim(raw_value) as bignumeric) is null

{% else %}

select
    null as source_table,
    null as record_id,
    null as column_name,
    null as raw_value

where false

{% endif %}
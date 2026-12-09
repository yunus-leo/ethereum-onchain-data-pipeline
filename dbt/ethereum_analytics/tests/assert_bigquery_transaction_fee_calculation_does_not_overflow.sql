{% if target.type == 'bigquery' %}

select
    transaction_hash,
    gas_used,
    effective_gas_price_wei

from {{ source('ethereum_raw', 'receipts') }}

where gas_used is not null
  and effective_gas_price_wei is not null

  and safe_cast(gas_used as bignumeric) is not null
  and safe_cast(effective_gas_price_wei as bignumeric) is not null

  and safe_multiply(
      safe_cast(gas_used as bignumeric),
      safe_cast(effective_gas_price_wei as bignumeric)
  ) is null

{% else %}

select
    null as transaction_hash,
    null as gas_used,
    null as effective_gas_price_wei

where false

{% endif %}
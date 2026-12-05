-- SCD2 customer dimension from the snapshot. No PII here (name, phone, email
-- stay in SILVER); use V_CUSTOMER_SAFE for masked contact details.
select
    dbt_scd_id                      as customer_key,
    customer_id,
    city,
    created_at_wib,
    dbt_valid_from                  as valid_from,
    dbt_valid_to                    as valid_to,
    dbt_valid_to is null            as is_current
from {{ ref('snap_customers') }}

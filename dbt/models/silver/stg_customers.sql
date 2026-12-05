-- Workshop customers (PII). Stays in SILVER: GOLD only exposes it masked
-- through the secure view V_CUSTOMER_SAFE.
select
    customer_id,
    trim(full_name)                 as full_name,
    trim(phone)                     as phone,
    lower(trim(email))              as email,
    trim(city)                      as city,
    {{ to_wib('created_at') }}      as created_at_wib,
    {{ to_wib('updated_at') }}      as updated_at_wib,
    _merged_at                      as merged_at
from {{ source('bronze', 'customers') }}

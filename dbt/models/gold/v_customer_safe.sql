{{ config(materialized='view', secure=true) }}
-- Secure view for analysts: current customers with PII masked unless the
-- querying role is a data-engineering role. Secure = the definition is hidden
-- and the optimizer cannot leak masked values. Replaces masking policies,
-- which need Enterprise Edition.
{% set pii_roles = "('R_TRANSFORMER', 'R_PIPELINE_ADMIN')" %}
select
    customer_id,
    case when current_role() in {{ pii_roles }} then full_name
         else left(full_name, 1) || '*****' end                         as full_name,
    case when current_role() in {{ pii_roles }} then phone
         else '*****' || right(regexp_replace(phone, '[^0-9]', ''), 3) end as phone,
    case when current_role() in {{ pii_roles }} then email
         else regexp_replace(email, '^[^@]+', '*****') end               as email,
    city,
    dbt_valid_from                                                      as version_valid_from
from {{ ref('snap_customers') }}
where dbt_valid_to is null

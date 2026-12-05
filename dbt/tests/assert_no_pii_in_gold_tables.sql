{{ config(tags=["governance"]) }}
-- Governance guard: no GOLD table or view (except the secure view) may expose
-- a PII column name.
select
    table_name,
    column_name
from {{ target.database }}.information_schema.columns
where
    table_schema = 'GOLD'
    and table_name <> 'V_CUSTOMER_SAFE'
    and column_name in ('FULL_NAME', 'PHONE', 'EMAIL', 'PLATE_NO')

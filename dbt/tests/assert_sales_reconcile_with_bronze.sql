-- SILVER keeps exactly one row per distinct (source, invoice, line) in BRONZE:
-- only the duplicated deliveries may disappear.
with bronze as (
    select count(distinct _source_name, trim(invoice_no), trim(line_no)) as distinct_lines
    from {{ source('bronze', 'dealer_parts_sales') }}
),

silver as (
    select count(*) as silver_lines
    from {{ ref('stg_dealer_parts_sales') }}
)

select
    bronze.distinct_lines,
    silver.silver_lines
from bronze
cross join silver
where bronze.distinct_lines <> silver.silver_lines

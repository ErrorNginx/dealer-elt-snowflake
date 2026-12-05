-- SCD2 on price, built from the daily catalog history:
-- one row per (part_no, effective_date); valid_to is the next version's start.
with versions as (
    select
        part_no,
        effective_date,
        any_value(part_name)    as part_name,
        any_value(category)     as category,
        any_value(currency)     as currency,
        any_value(unit_price)   as unit_price,
        min(business_date)      as first_seen_business_date
    from {{ ref('stg_parts_catalog') }}
    group by part_no, effective_date
)

select
    {{ dbt_utils.generate_surrogate_key(['part_no', 'effective_date']) }} as part_key,
    part_no,
    part_name,
    category,
    currency,
    unit_price,
    effective_date                                                        as valid_from,
    lead(effective_date) over (partition by part_no order by effective_date) as valid_to,
    valid_to is null                                                      as is_current,
    first_seen_business_date
from versions

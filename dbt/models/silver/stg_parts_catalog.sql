-- HQ parts catalog, one row per part per business day (daily full snapshot).
select
    _business_date                          as business_date,
    _loaded_at                              as loaded_at,
    upper(trim(part_no))                    as part_no,
    trim(part_name)                         as part_name,
    upper(trim(category))                   as category,
    upper(trim(currency))                   as currency,
    try_to_decimal(trim(unit_price), 18, 4) as unit_price,
    try_to_date(trim(effective_date))       as effective_date
from {{ source('bronze', 'parts_catalog') }}
qualify row_number() over (partition by upper(trim(part_no)), _business_date order by _source_row) = 1

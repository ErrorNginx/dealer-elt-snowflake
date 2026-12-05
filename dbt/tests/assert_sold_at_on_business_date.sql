-- Every parsed sale time must fall on the business day of the file it came in.
-- Catches a wrong timestamp format (e.g. day and month swapped).
select
    sales_line_id,
    source_name,
    business_date,
    sold_at_raw,
    sold_at_wib
from {{ ref('stg_dealer_parts_sales') }}
where sale_date <> business_date

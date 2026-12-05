select
    line_id,
    work_order_id,
    upper(trim(line_type))          as line_type,
    upper(trim(part_no))            as part_no,
    trim(description)               as description,
    qty,
    unit_price_idr,
    qty * unit_price_idr            as amount_idr,
    {{ to_wib('updated_at') }}      as updated_at_wib,
    _merged_at                      as merged_at
from {{ source('bronze', 'service_lines') }}

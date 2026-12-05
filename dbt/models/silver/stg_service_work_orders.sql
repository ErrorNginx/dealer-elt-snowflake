select
    work_order_id,
    wo_number,
    upper(trim(dealer_code))        as dealer_code,
    vehicle_id,
    customer_id,
    upper(trim(status))             as status,
    mileage_km,
    {{ to_wib('opened_at') }}       as opened_at_wib,
    {{ to_wib('closed_at') }}       as closed_at_wib,
    {{ to_wib('updated_at') }}      as updated_at_wib,
    _merged_at                      as merged_at
from {{ source('bronze', 'service_work_orders') }}

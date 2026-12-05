select
    vehicle_id,
    upper(trim(vin))                as vin,
    customer_id,
    upper(trim(make))               as make,
    trim(model)                     as model,
    model_year,
    upper(trim(plate_no))           as plate_no,
    {{ to_wib('created_at') }}      as created_at_wib,
    {{ to_wib('updated_at') }}      as updated_at_wib,
    _merged_at                      as merged_at
from {{ source('bronze', 'vehicles') }}

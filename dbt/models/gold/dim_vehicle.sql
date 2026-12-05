-- Plate number is left out (personal data); VIN is synthetic.
select
    vehicle_id,
    vin,
    customer_id,
    make,
    model,
    model_year
from {{ ref('stg_vehicles') }}

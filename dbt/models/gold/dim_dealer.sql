select
    dealer_code,
    dealer_name,
    city,
    province,
    opened_on
from {{ ref('stg_dealers') }}

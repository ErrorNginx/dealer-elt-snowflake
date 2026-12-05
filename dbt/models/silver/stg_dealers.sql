-- Dealer master: latest delivered version per dealer.
select
    _business_date                  as last_seen_business_date,
    upper(trim(dealer_code))        as dealer_code,
    trim(dealer_name)               as dealer_name,
    trim(city)                      as city,
    trim(province)                  as province,
    try_to_date(trim(opened_on))    as opened_on
from {{ source('bronze', 'dealers') }}
qualify row_number() over (
    partition by upper(trim(dealer_code)) order by _business_date desc, _source_row asc
) = 1

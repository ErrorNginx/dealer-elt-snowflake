-- ECB reference rates (working days only). Use an ASOF join to get the rate
-- valid on a given day (last published rate on or before that day).
select
    rate_date,
    rate,
    provider,
    upper(base_currency)            as base_currency,
    upper(quote_currency)           as quote_currency
from {{ source('bronze', 'fx_rates') }}
where upper(quote_currency) = 'IDR'

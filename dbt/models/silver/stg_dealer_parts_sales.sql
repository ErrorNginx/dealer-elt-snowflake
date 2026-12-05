-- Parts sales from 5 dealer feeds, cleaned and typed.
-- Fixes the labelled dirty data: duplicated lines (dropped), dealer code in the
-- wrong case (upper-cased), mixed timestamp formats (parsed per feed, with a
-- fallback format), missing qty (kept, flagged).
with src as (
    select * from {{ source('bronze', 'dealer_parts_sales') }}
),

typed as (
    select
        _source_name                                    as source_name,
        _business_date                                  as business_date,
        trim(invoice_no)                                as invoice_no,
        try_to_number(trim(line_no))                    as line_no,
        {{ parse_sold_at('trim(sold_at)', '_source_name') }} as sold_at_wib,
        upper(trim(dealer_code))                        as dealer_code,
        upper(trim(part_no))                            as part_no,
        try_to_number(trim(qty))                        as qty,
        try_to_decimal(trim(unit_price), 18, 4)         as unit_price,
        upper(trim(currency))                           as currency,
        try_to_number(trim(customer_ref))               as customer_id,
        upper(trim(payment_method))                     as payment_method,
        sold_at                                         as sold_at_raw,
        dealer_code                                     as dealer_code_raw,
        _source_file                                    as source_file,
        _source_row                                     as source_row,
        _loaded_at                                      as loaded_at
    from src
),

deduped as (
    select
        *,
        count(*) over (partition by source_name, invoice_no, line_no) as delivered_copies
    from typed
    qualify row_number() over (
        partition by source_name, invoice_no, line_no
        order by business_date, source_row
    ) = 1
)

select
    {{ dbt_utils.generate_surrogate_key(['source_name', 'invoice_no', 'line_no']) }} as sales_line_id,
    source_name,
    business_date,
    invoice_no,
    line_no,
    sold_at_wib,
    sold_at_wib::date                       as sale_date,
    dealer_code,
    part_no,
    qty,
    unit_price,
    currency,
    customer_id,
    payment_method,
    qty is null                             as is_qty_missing,
    delivered_copies > 1                    as had_duplicate_delivery,
    dealer_code_raw <> dealer_code          as had_dealer_code_case_issue,
    sold_at_raw,
    source_file,
    source_row,
    loaded_at
from deduped

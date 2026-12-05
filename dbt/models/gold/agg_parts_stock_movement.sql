-- Daily outbound parts movement per dealer and part, from both channels:
-- counter sales (dealer files) and parts used in workshop orders.
-- (No inbound/stock-on-hand feed exists yet, so this is outflow only.)
with counter as (
    select
        sale_date as movement_date,
        dealer_code,
        part_no,
        sum(qty) as qty_out
    from {{ ref('fct_parts_sales') }}
    where qty is not null
    group by 1, 2, 3
),

workshop as (
    select
        updated_at_wib::date as movement_date,
        dealer_code,
        part_no,
        sum(qty) as qty_out
    from {{ ref('fct_service_lines') }}
    where line_type = 'PART'
    group by 1, 2, 3
)

select
    movement_date,
    dealer_code,
    part_no,
    'COUNTER_SALE' as channel,
    qty_out
from counter
union all
select
    movement_date,
    dealer_code,
    part_no,
    'WORKSHOP' as channel,
    qty_out
from workshop

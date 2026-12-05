{{ config(
    materialized='dynamic_table',
    snowflake_warehouse='WH_TRANSFORM',
    target_lag='1 day',
    refresh_mode='AUTO',
    grants={'select': ['R_ANALYST']}
) }}
-- Daily revenue per dealer in IDR: counter parts sales (converted with the ECB
-- rate valid on the sale date) + workshop revenue of orders closed as DONE.
-- Dynamic Table with a loose TARGET_LAG (1 day) to keep credits low; dbt
-- refreshes it on every run, so downstream exports see fresh data.
with parts as (
    select
        sale_date                   as revenue_date,
        dealer_code,
        sum(amount_idr)             as parts_revenue_idr,
        count(*)                    as parts_lines,
        count_if(is_qty_missing)    as parts_lines_missing_qty
    from {{ ref('fct_parts_sales') }}
    group by sale_date, dealer_code
),

service as (
    select
        o.closed_date               as revenue_date,
        o.dealer_code,
        sum(l.amount_idr)           as service_revenue_idr,
        count(distinct o.work_order_id) as service_orders_done
    from {{ ref('fct_service_orders') }} as o
    inner join {{ ref('fct_service_lines') }} as l
        on o.work_order_id = l.work_order_id
    where o.status = 'DONE'
    group by o.closed_date, o.dealer_code
)

select
    coalesce(p.revenue_date, s.revenue_date)                    as revenue_date,
    coalesce(p.dealer_code, s.dealer_code)                      as dealer_code,
    coalesce(p.parts_revenue_idr, 0)::number(18, 2)             as parts_revenue_idr,
    coalesce(s.service_revenue_idr, 0)::number(18, 2)           as service_revenue_idr,
    (coalesce(p.parts_revenue_idr, 0) + coalesce(s.service_revenue_idr, 0))::number(18, 2) as total_revenue_idr,
    coalesce(p.parts_lines, 0)                                  as parts_lines,
    coalesce(p.parts_lines_missing_qty, 0)                      as parts_lines_missing_qty,
    coalesce(s.service_orders_done, 0)                          as service_orders_done
from parts as p
full outer join service as s
    on  p.revenue_date = s.revenue_date
    and p.dealer_code = s.dealer_code

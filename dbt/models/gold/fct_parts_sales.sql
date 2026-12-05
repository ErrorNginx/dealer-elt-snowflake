{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='business_date',
    on_schema_change='fail'
) }}
-- Incremental per business day: every day that received a (re)load since the
-- last run is rebuilt completely (delete+insert on business_date), so a
-- corrected re-delivery replaces the old lines instead of adding to them.
with sales as (
    select * from {{ ref('stg_dealer_parts_sales') }}
    {% if is_incremental() %}
        where business_date in (
            select distinct reloaded.business_date
            from {{ ref('stg_dealer_parts_sales') }} as reloaded
            where reloaded.loaded_at > (
                select coalesce(max(existing.loaded_at), '1900-01-01'::timestamp_tz)
                from {{ this }} as existing
            )
        )
    {% endif %}
),

fx as (
    select * from {{ ref('stg_fx_rates') }}
),

with_fx as (
    select
        s.*,
        fx.rate         as fx_rate_to_idr,
        fx.rate_date    as fx_rate_date
    from sales as s
    asof join fx
        match_condition (s.sale_date >= fx.rate_date)
        on s.currency = fx.base_currency
)

select
    f.sales_line_id,
    f.business_date,
    f.sale_date,
    f.sold_at_wib,
    f.dealer_code,
    f.invoice_no,
    f.line_no,
    f.part_no,
    p.part_key,
    f.customer_id,
    f.payment_method,
    f.qty,
    f.unit_price,
    f.currency,
    f.fx_rate_to_idr,
    f.fx_rate_date,
    f.is_qty_missing,
    f.had_duplicate_delivery,
    f.had_dealer_code_case_issue,
    f.source_name,
    f.loaded_at,
    f.qty * f.unit_price                                as amount,
    round(f.qty * f.unit_price * f.fx_rate_to_idr, 2)   as amount_idr
from with_fx as f
left join {{ ref('dim_part') }} as p
    on  f.part_no = p.part_no
    and f.sale_date >= p.valid_from
    and (p.valid_to is null or f.sale_date < p.valid_to)

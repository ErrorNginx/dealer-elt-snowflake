{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='line_id',
    on_schema_change='fail'
) }}
select
    l.line_id,
    l.work_order_id,
    wo.dealer_code,
    l.line_type,
    l.part_no,
    l.description,
    l.qty,
    l.unit_price_idr,
    l.amount_idr,
    l.updated_at_wib,
    l.merged_at
from {{ ref('stg_service_lines') }} as l
inner join {{ ref('stg_service_work_orders') }} as wo
    on l.work_order_id = wo.work_order_id
{% if is_incremental() %}
    where l.merged_at > (
        select coalesce(max(existing.merged_at), '1900-01-01'::timestamp_tz)
        from {{ this }} as existing
    )
{% endif %}

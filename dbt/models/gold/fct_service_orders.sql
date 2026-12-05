{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='work_order_id',
    on_schema_change='fail'
) }}
-- Latest status per work order (OPEN -> IN_PROGRESS -> DONE / CANCELLED).
select
    work_order_id,
    wo_number,
    dealer_code,
    vehicle_id,
    customer_id,
    status,
    mileage_km,
    opened_at_wib,
    closed_at_wib,
    updated_at_wib,
    merged_at,
    opened_at_wib::date                         as opened_date,
    closed_at_wib::date                         as closed_date,
    case when status = 'DONE'
         then round(datediff(minute, opened_at_wib, closed_at_wib) / 60, 2) end as turnaround_hours
from {{ ref('stg_service_work_orders') }}
{% if is_incremental() %}
    where merged_at > (
        select coalesce(max(existing.merged_at), '1900-01-01'::timestamp_tz)
        from {{ this }} as existing
    )
{% endif %}

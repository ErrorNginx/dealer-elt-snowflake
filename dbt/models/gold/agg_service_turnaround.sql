-- Workshop KPIs per dealer: throughput, turnaround of finished orders, backlog.
select
    dealer_code,
    count(*)                                        as work_orders,
    count_if(status = 'DONE')                       as done,
    count_if(status = 'CANCELLED')                  as cancelled,
    count_if(status in ('OPEN', 'IN_PROGRESS'))     as backlog,
    round(avg(turnaround_hours), 2)                 as avg_turnaround_hours,
    round(median(turnaround_hours), 2)              as median_turnaround_hours,
    round(div0(count_if(status = 'CANCELLED'), count(*)), 4) as cancel_rate
from {{ ref('fct_service_orders') }}
group by dealer_code

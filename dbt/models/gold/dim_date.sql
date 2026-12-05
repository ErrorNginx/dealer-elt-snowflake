with days as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="'" ~ var('dim_date_start') ~ "'::date",
        end_date="dateadd(day, 1, '" ~ var('dim_date_end') ~ "'::date)"
    ) }}
)

select
    date_day::date                          as date_day,
    year(date_day)                          as year,
    quarter(date_day)                       as quarter,
    month(date_day)                         as month,
    monthname(date_day)                     as month_name,
    day(date_day)                           as day_of_month,
    dayofweekiso(date_day)                  as day_of_week_iso,
    dayname(date_day)                       as day_name,
    dayofweekiso(date_day) in (6, 7)        as is_weekend
from days

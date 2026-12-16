-- Which routes cost commuters the most? Lost minutes per weekday in the AM and PM peaks:
-- every arrival counts, so busier routes weigh more (no ridership data).
select
    city,
    route_id,
    any_value(route_name) as route_name,
    any_value(mode) as mode,
    sum(stop_events) as stop_events,
    sum(lost_minutes_per_day) filter (period = 'weekday AM peak') as am_lost_minutes_per_day,
    sum(lost_minutes_per_day) filter (period = 'weekday PM peak') as pm_lost_minutes_per_day,
    sum(lost_minutes_per_day) as peak_lost_minutes_per_day,
    sum(mean_lost_minutes * stop_events) / sum(stop_events) as mean_lost_minutes,
    sum(excess_wait_minutes * stop_events) / sum(stop_events) filter (excess_wait_minutes is not null)
        as excess_wait_minutes,
    bool_and(is_frequent) as is_frequent
from {{ ref('mart_route_passenger_impact') }}
where period in ('weekday AM peak', 'weekday PM peak')
group by city, route_id
having sum(stop_events) >= {{ var('min_stop_events') }}
order by peak_lost_minutes_per_day desc

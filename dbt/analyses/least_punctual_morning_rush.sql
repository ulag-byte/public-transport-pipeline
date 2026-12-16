-- Which routes are least punctual in the weekday morning rush?
select
    city,
    route_id,
    arg_max(route_name, scheduled_time) as route_name,
    arg_max(mode, scheduled_time) as mode,
    count(distinct service_date) as service_dates,
    {{ punctuality_measures() }}
from {{ ref('int_stop_events') }}
where service_weekday between 1 and 5
  and scheduled_local_hour >= {{ var('am_peak_start_hour') }}
  and scheduled_local_hour < {{ var('am_peak_end_hour') }}
group by city, route_id
having count(*) >= {{ var('min_stop_events') }}
order by on_time_share, mean_delay_seconds desc

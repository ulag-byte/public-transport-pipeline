-- Punctuality per route, weekday and local scheduled hour, over all service dates.
select
    city,
    route_id,
    arg_max(route_name, scheduled_time) as route_name,
    arg_max(mode, scheduled_time) as mode,
    service_weekday,
    scheduled_local_hour,
    count(distinct service_date) as service_dates,
    {{ punctuality_measures() }}
from {{ ref('int_stop_events') }}
group by city, route_id, service_weekday, scheduled_local_hour

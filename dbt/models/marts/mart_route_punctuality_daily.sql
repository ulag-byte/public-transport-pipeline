-- Punctuality per route and service date.
select
    city,
    service_date,
    route_id,
    arg_max(route_name, scheduled_time) as route_name,
    arg_max(mode, scheduled_time) as mode,
    {{ punctuality_measures() }}
from {{ ref('int_stop_events') }}
group by city, service_date, route_id

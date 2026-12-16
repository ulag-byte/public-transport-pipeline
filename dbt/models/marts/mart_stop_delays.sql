-- Punctuality per stop over all service dates.
select
    city,
    stop_id,
    arg_max(stop_name, scheduled_time) as stop_name,
    min(service_date) as first_service_date,
    max(service_date) as last_service_date,
    {{ punctuality_measures() }}
from {{ ref('int_stop_events') }}
group by city, stop_id

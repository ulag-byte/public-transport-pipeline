-- Punctuality per mode over all service dates (medians cannot be combined from the daily mart).
select
    city,
    mode,
    count(distinct service_date) as service_dates,
    count(distinct route_id) as routes,
    {{ punctuality_measures() }},
    quantile_cont(delay_seconds, 0.05) as p05_delay_seconds,
    quantile_cont(delay_seconds, 0.95) as p95_delay_seconds,
    avg(case when missed then 1.0 else 0.0 end) as left_early_share
from {{ ref('int_stop_events') }}
group by city, mode

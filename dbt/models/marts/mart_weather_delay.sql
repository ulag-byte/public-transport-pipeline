-- Punctuality in dry, rainy and snowy hours, per mode and period. Compare weather within
-- one period: rain that falls in rush hour would otherwise look worse than it is.
select
    e.city,
    e.mode,
    e.period,
    w.weather,
    count(distinct w.hour_start) as weather_hours,
    count(distinct e.service_date) as service_dates,
    {{ punctuality_measures() }}
from {{ ref('int_stop_events') }} e
join {{ ref('stg_weather') }} w
    on w.city = e.city and w.hour_start = date_trunc('hour', e.scheduled_time)
group by e.city, e.mode, e.period, w.weather

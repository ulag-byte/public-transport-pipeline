-- Warn: arrivals in hours without weather are left out of mart_weather_delay (e.g. the newest hours).
{{ config(severity='warn') }}
select e.city, date_trunc('hour', e.scheduled_time) as hour_start, count(*) as arrivals
from {{ ref('int_stop_events') }} e
left join {{ ref('stg_weather') }} w
    on w.city = e.city and w.hour_start = date_trunc('hour', e.scheduled_time)
where w.city is null
group by all

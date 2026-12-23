-- Finer check of mart_weather_delay (docs/findings.md): each wet hour against dry hours of the same
-- local hour and day type. The error uses service dates as the unit, since hours of one day are alike.
with hours as (
    select e.mode, e.service_date, e.service_weekday >= 6 as weekend, e.scheduled_local_hour,
        w.weather, count(*) as n, avg(e.delay_seconds) as delay,
        avg(case when e.punctuality = 'on time' then 1.0 else 0.0 end) as on_time
    from {{ ref('int_stop_events') }} e
    join {{ ref('stg_weather') }} w on w.city = e.city and w.hour_start = date_trunc('hour', e.scheduled_time)
    group by all
),
dry as (
    select mode, weekend, scheduled_local_hour, sum(delay * n) / sum(n) as delay, sum(on_time * n) / sum(n) as on_time
    from hours where weather = 'dry' group by all
),
dates as (
    select h.mode, h.weather, h.service_date, sum(h.n) as n,
        sum((h.delay - d.delay) * h.n) / sum(h.n) as extra_delay,
        sum((h.on_time - d.on_time) * h.n) / sum(h.n) as on_time_change
    from hours h join dry d using (mode, weekend, scheduled_local_hour)
    where h.weather <> 'dry' group by all
)
select mode, weather, count(*) as service_dates, sum(extra_delay * n) / sum(n) as extra_delay_seconds,
    stddev(extra_delay) / sqrt(count(*)) as standard_error, sum(on_time_change * n) / sum(n) as on_time_change
from dates group by all order by all

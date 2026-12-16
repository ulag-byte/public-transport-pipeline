-- Observed stop arrivals with route, stop, local scheduled hour and punctuality class.
-- Times stay UTC; the local hour and weekday are only for grouping.
with delays as (
    select * from {{ ref('stg_stop_delays') }}
    where match_status = 'observed'
)

select
    d.city,
    d.service_date,
    isodow(d.service_date) as service_weekday,  -- 1 = Monday ... 7 = Sunday
    d.trip_id,
    d.start_time,
    d.route_id,
    r.route_name,
    r.mode,
    d.direction_id,
    d.stop_sequence,
    d.stop_id,
    s.stop_name,
    d.feed_version,
    d.scheduled_time,
    d.actual_time,
    hour(timezone(c.timezone, timezone('UTC', d.scheduled_time))) as scheduled_local_hour,
    d.delay_seconds,
    case
        when d.delay_seconds < -{{ var('on_time_early_seconds') }} then 'early'
        when d.delay_seconds > {{ var('on_time_late_seconds') }} then 'late'
        else 'on time'
    end as punctuality
from delays d
join {{ ref('stg_cities') }} c using (city)
left join {{ ref('stg_routes') }} r using (city, feed_version, route_id)
left join {{ ref('stg_stops') }} s using (city, feed_version, stop_id)

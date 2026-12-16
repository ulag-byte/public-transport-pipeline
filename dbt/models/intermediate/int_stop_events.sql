-- Observed stop arrivals with route, stop, period, punctuality, severity and lost minutes.
-- Missed = left more than on_time_early_seconds early (departure, else arrival) at a stop
-- where passengers may board (GTFS pickup_type <> 1).
-- Times stay UTC; the local hour, weekday and period are only for grouping.
with delays as (
    select
        *,
        pickup_type is distinct from '1'
            and coalesce(departure_delay_seconds, delay_seconds) < -{{ var('on_time_early_seconds') }} as missed
    from {{ ref('stg_stop_delays') }}
    where match_status = 'observed'
)

select
    d.city,
    d.service_date,
    s.service_weekday,
    s.period,
    d.trip_id,
    d.start_time,
    d.route_id,
    r.route_name,
    r.mode,
    d.direction_id,
    d.stop_sequence,
    d.stop_id,
    s.stop_key,
    st.stop_name,
    d.feed_version,
    d.scheduled_time,
    d.actual_time,
    s.scheduled_local_hour,
    d.delay_seconds,
    d.departure_delay_seconds,
    d.pickup_type,
    d.missed,
    case
        when d.delay_seconds < -{{ var('on_time_early_seconds') }} then 'early'
        when d.delay_seconds > {{ var('on_time_late_seconds') }} then 'late'
        else 'on time'
    end as punctuality,
    {{ severity_band('d.delay_seconds', 'd.missed') }} as severity,
    s.next_scheduled_headway_seconds,
    -- Minutes a passenger who came for the scheduled time loses: the delay if late,
    -- the wait for the next trip if they missed it (unknown for the day's last trip).
    case
        when d.missed then s.next_scheduled_headway_seconds / 60.0
        when d.delay_seconds > 0 then d.delay_seconds / 60.0
        else 0
    end as lost_minutes
from delays d
join {{ ref('int_scheduled_stops') }} s
    on s.city = d.city
    and s.service_date = d.service_date
    and s.trip_id = d.trip_id
    and s.start_time is not distinct from d.start_time
    and s.stop_sequence = d.stop_sequence
left join {{ ref('stg_routes') }} r
    on r.city = d.city and r.feed_version = d.feed_version and r.route_id = d.route_id
left join {{ ref('stg_stops') }} st
    on st.city = d.city and st.feed_version = d.feed_version and st.stop_id = d.stop_id

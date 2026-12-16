-- Every scheduled stop of the trips in the feed (observed, unobserved, cancelled or skipped),
-- with its local period and the planned gap to the previous and next trip at the same stop.
with scheduled as (
    select
        d.city,
        d.service_date,
        d.trip_id,
        d.start_time,
        d.route_id,
        d.direction_id,
        d.stop_sequence,
        coalesce(d.scheduled_stop_id, d.stop_id) as stop_key,
        d.scheduled_time,
        d.match_status,
        isodow(d.service_date) as service_weekday,  -- 1 = Monday ... 7 = Sunday
        hour(timezone(c.timezone, timezone('UTC', d.scheduled_time))) as scheduled_local_hour
    from {{ ref('stg_stop_delays') }} d
    join {{ ref('stg_cities') }} c using (city)
    where d.scheduled_time is not null
      and d.match_status <> 'added trip'
)

select
    *,
    {{ period('service_weekday', 'scheduled_local_hour') }} as period,
    date_diff('second', lag(scheduled_time) over stop_order, scheduled_time) as prev_scheduled_headway_seconds,
    date_diff('second', scheduled_time, lead(scheduled_time) over stop_order) as next_scheduled_headway_seconds
from scheduled
window stop_order as (
    partition by city, service_date, route_id, direction_id, stop_key
    order by scheduled_time, trip_id, start_time
)

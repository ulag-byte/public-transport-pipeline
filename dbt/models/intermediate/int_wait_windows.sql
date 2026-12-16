-- Average passenger wait per route, direction, stop, service date and local hour, with the
-- planned gaps between trips and with the real ones. For passengers arriving at random,
-- average wait = sum(gap^2) / (2 * sum(gap)); excess wait = real minus planned.
-- A gap belongs to the window of the trip that ends it. Hourly windows, so a trip that was
-- never observed only removes its own hour.
with scheduled as (
    select
        city, service_date, route_id, direction_id, stop_key, period, scheduled_local_hour,
        count(*) as scheduled_trips,
        sum(prev_scheduled_headway_seconds ^ 2) / nullif(2 * sum(prev_scheduled_headway_seconds), 0)
            as scheduled_wait_seconds,
        -- A missing arrival would look like a long gap, so such windows get no excess wait.
        bool_or(match_status = 'no observed arrival') as has_unobserved
    from {{ ref('int_scheduled_stops') }}
    group by all
),

actual_gaps as (
    select
        city, service_date, route_id, direction_id, stop_key, period, scheduled_local_hour,
        date_diff('second',
                  lag(actual_time) over (partition by city, service_date, route_id, direction_id, stop_key
                                         order by actual_time),
                  actual_time) as gap_seconds
    from {{ ref('int_stop_events') }}
),

actual as (
    select
        city, service_date, route_id, direction_id, stop_key, period, scheduled_local_hour,
        count(*) as observed_trips,
        sum(gap_seconds ^ 2) / nullif(2 * sum(gap_seconds), 0) as actual_wait_seconds
    from actual_gaps
    group by all
)

select
    s.*,
    a.observed_trips,
    a.actual_wait_seconds,
    case when not s.has_unobserved then a.actual_wait_seconds - s.scheduled_wait_seconds end
        as excess_wait_seconds
from scheduled s
left join actual a using (city, service_date, route_id, direction_id, stop_key, period, scheduled_local_hour)

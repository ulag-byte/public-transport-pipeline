-- How the stops of the trip updates matched the timetable, per service date and mode.
-- A trip cancelled as a whole has one row without stops, so cancelled stops are undercounted.
select
    d.city,
    d.service_date,
    coalesce(r.mode, 'unknown') as mode,
    d.match_status,
    count(*) as stops,
    count(distinct (d.trip_id, d.start_time)) as trips
from {{ ref('stg_stop_delays') }} d
left join {{ ref('stg_routes') }} r
    on r.city = d.city and r.feed_version = d.feed_version and r.route_id = d.route_id
group by all

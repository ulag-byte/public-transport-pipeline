-- Routes of every timetable version, with a readable name and mode (GTFS route_type).
select
    city,
    feed_version,
    route_id,
    coalesce(route_short_name, route_long_name, route_id) as route_name,
    route_long_name,
    case route_type
        when '0' then 'light rail'
        when '1' then 'subway'
        when '2' then 'rail'
        when '3' then 'bus'
        when '4' then 'ferry'
        else 'other'
    end as mode
from {{ source('transit', 'gtfs_routes') }}

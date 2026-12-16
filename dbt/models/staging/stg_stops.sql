-- Stops of every timetable version.
select city, feed_version, stop_id, stop_name, stop_lat, stop_lon
from {{ source('transit', 'gtfs_stops') }}

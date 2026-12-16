-- One row per (trip, service date, stop) with its match status and delay.
select
    city,
    service_date,
    trip_id,
    start_time,
    route_id,
    direction_id,
    stop_sequence,
    stop_id,
    feed_version,
    scheduled_time,
    actual_time,
    delay_seconds,
    match_status
from {{ source('transit', 'stop_delays') }}

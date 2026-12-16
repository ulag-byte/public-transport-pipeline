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
    scheduled_stop_id,
    feed_version,
    scheduled_time,
    actual_time,
    scheduled_departure_time,
    actual_departure_time,
    delay_seconds,
    departure_delay_seconds,
    pickup_type,
    match_status
from {{ source('transit', 'stop_delays') }}

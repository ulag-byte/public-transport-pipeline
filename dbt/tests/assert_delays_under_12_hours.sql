-- Error: a delay over 12 h means a wrong service date or timetable match (e.g. 24 h off), not a late bus.
select city, service_date, trip_id, stop_sequence, delay_seconds
from {{ ref('int_stop_events') }}
where abs(delay_seconds) > 12 * 3600

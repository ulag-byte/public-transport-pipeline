-- Warning only: delays over 2 h happen in real disruptions, but should stay rare; the count is reported.
{{ config(severity='warn') }}
select city, service_date, trip_id, stop_sequence, delay_seconds
from {{ ref('int_stop_events') }}
where abs(delay_seconds) > 2 * 3600

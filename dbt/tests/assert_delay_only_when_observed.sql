-- A delay exists exactly for observed rows.
select city, service_date, trip_id, stop_sequence, match_status, delay_seconds
from {{ ref('stg_stop_delays') }}
where (delay_seconds is not null) <> (match_status = 'observed')

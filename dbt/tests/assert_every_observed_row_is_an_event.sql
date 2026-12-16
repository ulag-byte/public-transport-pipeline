-- int_stop_events keeps every observed row of stop_delays, no more and no less.
select observed, events
from (
    select
        (select count(*) from {{ ref('stg_stop_delays') }} where match_status = 'observed') as observed,
        (select count(*) from {{ ref('int_stop_events') }}) as events
)
where observed <> events

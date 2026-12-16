-- Lost minutes, buffer time and planned gaps are never negative.
select 'lost_minutes' as measure, lost_minutes as value from {{ ref('int_stop_events') }} where lost_minutes < 0
union all
select 'prev_scheduled_headway_seconds', prev_scheduled_headway_seconds from {{ ref('int_scheduled_stops') }}
where prev_scheduled_headway_seconds < 0
union all
select 'buffer_minutes', buffer_minutes from {{ ref('mart_route_passenger_impact') }} where buffer_minutes < 0

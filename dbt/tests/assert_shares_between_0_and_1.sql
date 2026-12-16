-- Shares are between 0 and 1, and each row's classes add up to 1.
select 'route daily' as mart, city, route_id, null as period
from {{ ref('mart_route_punctuality_daily') }}
where least(on_time_share, early_share, late_share) < 0
   or greatest(on_time_share, early_share, late_share) > 1
   or abs(on_time_share + early_share + late_share - 1) > 1e-9
union all
select 'passenger impact', city, route_id, period
from {{ ref('mart_route_passenger_impact') }}
where least(on_time_share, early_missed_share, not_noticed_share, noticed_share, disruptive_share, severe_share) < 0
   or greatest(on_time_share, early_missed_share, not_noticed_share, noticed_share, disruptive_share, severe_share) > 1
   or abs(early_missed_share + not_noticed_share + noticed_share + disruptive_share + severe_share - 1) > 1e-9

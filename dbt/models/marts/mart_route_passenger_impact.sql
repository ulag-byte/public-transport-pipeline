-- What delays cost passengers, per route and period (decisions.md, 2026-12-16).
-- Frequent routes: excess wait at the stop. Infrequent routes: lost minutes per arrival.
with events as (
    select
        city,
        route_id,
        period,
        arg_max(route_name, scheduled_time) as route_name,
        arg_max(mode, scheduled_time) as mode,
        count(distinct service_date) as service_dates,
        count(*) as stop_events,
        avg(case when punctuality = 'on time' then 1.0 else 0.0 end) as on_time_share,
        avg(lost_minutes) as mean_lost_minutes,
        sum(lost_minutes) / count(distinct service_date) as lost_minutes_per_day,
        (quantile_cont(delay_seconds, 0.95) - median(delay_seconds)) / 60.0 as buffer_minutes,
        avg(case when severity = 'early (missed)' then 1.0 else 0.0 end) as early_missed_share,
        avg(case when severity = 'not noticed' then 1.0 else 0.0 end) as not_noticed_share,
        avg(case when severity = 'noticed' then 1.0 else 0.0 end) as noticed_share,
        avg(case when severity = 'disruptive' then 1.0 else 0.0 end) as disruptive_share,
        avg(case when severity = 'severe' then 1.0 else 0.0 end) as severe_share
    from {{ ref('int_stop_events') }}
    group by city, route_id, period
),

headways as (
    select city, route_id, period, median(prev_scheduled_headway_seconds) / 60.0 as median_scheduled_headway_minutes
    from {{ ref('int_scheduled_stops') }}
    group by city, route_id, period
),

waits as (
    -- Mean of the windows' excess wait, weighted by their number of scheduled trips.
    select
        city,
        route_id,
        period,
        sum(excess_wait_seconds * scheduled_trips) / nullif(sum(scheduled_trips) filter (excess_wait_seconds is not null), 0) / 60.0
            as excess_wait_minutes,
        count(excess_wait_seconds) as wait_windows,
        count(*) filter (has_unobserved) as wait_windows_excluded
    from {{ ref('int_wait_windows') }}
    group by city, route_id, period
)

select
    e.city,
    e.route_id,
    e.route_name,
    e.mode,
    e.period,
    e.service_dates,
    e.stop_events,
    h.median_scheduled_headway_minutes,
    h.median_scheduled_headway_minutes <= {{ var('frequent_headway_minutes') }} as is_frequent,
    e.on_time_share,
    w.excess_wait_minutes,
    w.wait_windows,
    w.wait_windows_excluded,
    e.mean_lost_minutes,
    e.lost_minutes_per_day,
    e.buffer_minutes,
    e.early_missed_share,
    e.not_noticed_share,
    e.noticed_share,
    e.disruptive_share,
    e.severe_share
from events e
left join headways h using (city, route_id, period)
left join waits w using (city, route_id, period)

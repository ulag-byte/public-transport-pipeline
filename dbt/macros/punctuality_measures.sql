{# The same measures for every punctuality mart. #}
{% macro punctuality_measures() %}
    count(*) as stop_events,
    avg(case when punctuality = 'on time' then 1.0 else 0.0 end) as on_time_share,
    avg(case when punctuality = 'early' then 1.0 else 0.0 end) as early_share,
    avg(case when punctuality = 'late' then 1.0 else 0.0 end) as late_share,
    avg(delay_seconds) as mean_delay_seconds,
    median(delay_seconds) as median_delay_seconds
{% endmacro %}

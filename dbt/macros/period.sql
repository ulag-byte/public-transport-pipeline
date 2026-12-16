{# Time period of a stop from its service weekday (1 = Monday) and local scheduled hour. #}
{% macro period(weekday, hour) %}
    case
        when {{ weekday }} >= 6 then 'weekend'
        when {{ hour }} >= {{ var('am_peak_start_hour') }} and {{ hour }} < {{ var('am_peak_end_hour') }}
            then 'weekday AM peak'
        when {{ hour }} >= {{ var('pm_peak_start_hour') }} and {{ hour }} < {{ var('pm_peak_end_hour') }}
            then 'weekday PM peak'
        else 'weekday off-peak'
    end
{% endmacro %}

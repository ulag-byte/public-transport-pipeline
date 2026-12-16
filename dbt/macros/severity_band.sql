{# How a passenger feels an arrival: missed (left too early) or by its delay in seconds. #}
{% macro severity_band(delay, missed) %}
    case
        when {{ missed }} then 'early (missed)'
        when {{ delay }} <= {{ var('noticed_seconds') }} then 'not noticed'
        when {{ delay }} <= {{ var('disruptive_seconds') }} then 'noticed'
        when {{ delay }} <= {{ var('severe_seconds') }} then 'disruptive'
        else 'severe'
    end
{% endmacro %}

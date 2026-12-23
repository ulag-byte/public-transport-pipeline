-- Hourly weather with a class: snow (any snowfall), rain (at least wet_hour_mm) or dry.
select
    city,
    hour_start,
    temperature_c,
    precipitation_mm,
    snowfall_cm,
    case
        when snowfall_cm > 0 then 'snow'
        when precipitation_mm >= {{ var('wet_hour_mm') }} then 'rain'
        else 'dry'
    end as weather
from {{ source('transit', 'weather_hourly') }}

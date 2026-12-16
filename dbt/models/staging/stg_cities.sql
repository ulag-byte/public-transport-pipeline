-- City timezones (from config/cities.yaml).
select city, timezone
from {{ source('transit', 'cities') }}

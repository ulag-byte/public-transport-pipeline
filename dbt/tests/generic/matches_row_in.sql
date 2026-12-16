{# Fails for every row of the model with no row in `to` that has the same `columns` (a multi-column relationships test). #}
{% test matches_row_in(model, to, columns) %}
select m.*
from {{ model }} m
where not exists (
    select 1
    from {{ to }} t
    where {% for c in columns %}t.{{ c }} is not distinct from m.{{ c }}{% if not loop.last %} and {% endif %}{% endfor %}
)
{% endtest %}

{# Generic test: no duplicate combination of the given columns (avoids a dbt_utils dependency). #}
{% test unique_combination(model, columns) %}
SELECT {{ columns | join(', ') }}, COUNT(*) AS n
FROM {{ model }}
GROUP BY {{ columns | join(', ') }}
HAVING COUNT(*) > 1
{% endtest %}

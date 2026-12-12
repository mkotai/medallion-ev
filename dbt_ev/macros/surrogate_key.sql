{# Deterministic MD5 key; NULLs map to '~' so they still hash consistently. #}
{% macro surrogate_key(cols) -%}
  MD5({% for c in cols %}COALESCE(TO_VARCHAR({{ c }}), '~'){% if not loop.last %} || '|' || {% endif %}{% endfor %})
{%- endmacro %}

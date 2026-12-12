{# Use the configured schema as-is (GOLD), not <target_schema>_GOLD. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {{ (custom_schema_name or target.schema) | trim | upper }}
{%- endmacro %}

{# Natural-key columns shared by dimensions and facts, so keys always match. #}
{% macro model_key_cols() %}{{ return(['make', 'model', 'model_year', 'ev_type_code']) }}{% endmacro %}
{% macro geo_key_cols() %}{{ return(['state', 'county', 'city', 'postal_code', 'census_tract_2020', 'legislative_district']) }}{% endmacro %}
{% macro city_key_cols() %}{{ return(['state', 'county', 'city']) }}{% endmacro %}

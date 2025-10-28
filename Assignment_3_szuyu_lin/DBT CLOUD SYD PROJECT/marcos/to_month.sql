{% macro to_month(col) -%}
date_trunc('month', {{ col }}::timestamp)::date
{%- endmacro %}

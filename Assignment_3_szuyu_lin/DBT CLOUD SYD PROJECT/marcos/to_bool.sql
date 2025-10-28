{% macro to_bool(col) %}
  lower(coalesce({{ col }}::text, '')) in ('t','true','1','y')
{% endmacro %}
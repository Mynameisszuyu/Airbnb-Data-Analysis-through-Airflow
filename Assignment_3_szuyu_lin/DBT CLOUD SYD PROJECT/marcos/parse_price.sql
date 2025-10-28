{% macro parse_price(col) %}
  nullif(regexp_replace({{ col }}::text, '[^\d\.]', '', 'g'), '')::numeric
{% endmacro %}
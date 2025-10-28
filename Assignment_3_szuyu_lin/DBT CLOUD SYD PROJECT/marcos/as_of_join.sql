{% macro as_of_join(ts, valid_from, valid_to) -%}
  {{ ts }} >= {{ valid_from }} and ({{ valid_to }} is null or {{ ts }} < {{ valid_to }})
{%- endmacro %}
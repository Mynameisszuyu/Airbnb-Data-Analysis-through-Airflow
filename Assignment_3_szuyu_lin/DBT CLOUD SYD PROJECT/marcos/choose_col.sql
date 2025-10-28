{% macro choose_col(cols, candidates, default="null") -%}
  {%- set _cols = cols | map(attribute='name') | map('lower') | list -%}
  {%- for c in candidates -%}
    {%- if c | lower in _cols -%}
      {{ return(c) }}
    {%- endif -%}
  {%- endfor -%}
  {{ return(default) }}
{%- endmacro %}

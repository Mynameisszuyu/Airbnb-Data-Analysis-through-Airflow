{% macro generate_schema_name(custom_schema_name, node) -%}
  {# Return just the custom schema if provided, otherwise the base target schema #}
  {%- if custom_schema_name is none -%}
    {{ target.schema }}
  {%- else -%}
    {{ custom_schema_name }}
  {%- endif -%}
{%- endmacro %}

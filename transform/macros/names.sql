{# A model goes to the schema of its folder, with no prefix: `silver.orders` has the same name in every engine. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
{{ custom_schema_name or target.schema }}
{%- endmacro %}

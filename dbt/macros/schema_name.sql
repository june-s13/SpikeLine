{#
  Use the configured schema name as-is (core, analytics, ...) rather than dbt's default
  <target_schema>_<custom_schema>. The warehouse is a local single-tenant DuckDB file, so
  per-developer schema prefixes add noise without isolating anything.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

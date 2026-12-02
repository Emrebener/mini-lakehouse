{#
    Overrides dbt's built-in macro of the same name. By default dbt prefixes custom schemas with
    the target schema (`main_staging`); this uses `staging` and `marts` exactly as configured.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

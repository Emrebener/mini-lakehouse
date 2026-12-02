{#
    The newest _updated_at already in this model. A watermark model reads only the source rows
    newer than this, so an unchanged source writes nothing.
#}
{% macro watermark() -%}
    (select coalesce(max(_updated_at), timestamptz '1900-01-01') from {{ this }})
{%- endmacro %}

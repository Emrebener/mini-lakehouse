{#
    dbt's merge can update and insert but not delete. A mart therefore emits each row that must go
    with _is_deleted = true, the merge writes it, and this post-hook removes it, so no stored row
    keeps _is_deleted = true after a run.
#}
{% macro delete_tombstones() -%}
    delete from {{ this }} where _is_deleted
{%- endmacro %}

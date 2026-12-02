{#
    dbt's merge can update and insert but not delete. A mart therefore emits each row that must go
    with _is_deleted = true, the merge writes it, and this post-hook removes it, so no stored row
    keeps _is_deleted = true after a run.

    The merge and this delete commit separately, so a run that dies between them leaves its
    tombstones behind. Models therefore compare their result with the live rows of {{ this }}
    only (`where not _is_deleted`): a key that has come back is then written as live again, and
    the next run's delete removes only what is still a tombstone.
#}
{% macro delete_tombstones() -%}
    delete from {{ this }} where _is_deleted
{%- endmacro %}

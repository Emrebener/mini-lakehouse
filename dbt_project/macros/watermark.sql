{#
    The newest _updated_at already in this model. A watermark model reads only the source rows
    newer than this, so an unchanged source writes nothing.

    It assumes the host's clock only moves forward: the sync stamps _updated_at with the host's
    time (sync.py), and one writer at a time commits in stamp order (spec 8.6). If the clock is
    set back, rows stamped after that sort before the watermark and are skipped until a
    --full-refresh.
#}
{% macro watermark() -%}
    (select coalesce(max(_updated_at), timestamptz '1900-01-01') from {{ this }})
{%- endmacro %}

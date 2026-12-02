{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='element'
    )
}}

with new as (
    select
        element,
        description,
        unit,
        scale,
        _deleted_at is not null as is_deleted
    from {{ source('raw', 'ghcn_elements') }}
)

{% if is_incremental() %}
select * from new
except
select element, description, unit, scale, is_deleted from {{ this }}
{% else %}
select * from new
{% endif %}

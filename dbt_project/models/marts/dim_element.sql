{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='element',
        post_hook="{{ delete_tombstones() }}"
    )
}}

with new as (
    select
        element,
        description,
        unit,
        scale
    from {{ ref('stg_ghcn__elements') }}
    where not is_deleted
)

{% if is_incremental() %}
, current as (
    select element, description, unit, scale from {{ this }}
)

select *, false as _is_deleted from (select * from new except select * from current)
union all
-- Elements the dimension holds that are no longer live: tombstones for delete_tombstones().
select c.*, true from current as c anti join new as n using (element)
{% else %}
select *, false as _is_deleted from new
{% endif %}

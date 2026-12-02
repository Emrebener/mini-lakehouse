{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='station_id',
        post_hook="{{ delete_tombstones() }}"
    )
}}

with new as (
    select
        station_id,
        station_name,
        latitude,
        longitude,
        elevation_m,
        state_code,
        state_name,
        country_code,
        country_name,
        is_gsn,
        climate_network,
        wmo_id
    from {{ ref('stg_ghcn__stations') }}
    where not is_deleted
)

{% if is_incremental() %}
, current as (
    select
        station_id, station_name, latitude, longitude, elevation_m, state_code, state_name,
        country_code, country_name, is_gsn, climate_network, wmo_id
    from {{ this }}
    where not _is_deleted  -- live rows only: see delete_tombstones.sql
)

select *, false as _is_deleted from (select * from new except select * from current)
union all
-- Stations the dimension holds that are no longer live: tombstones for delete_tombstones().
select c.*, true from current as c anti join new as n using (station_id)
{% else %}
select *, false as _is_deleted from new
{% endif %}

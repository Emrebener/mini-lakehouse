{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='station_id'
    )
}}

with new as (
    select
        s.station_id,
        trim(s.name) as station_name,
        s.latitude,
        s.longitude,
        case when s.elevation = -999.9 then null else s.elevation end as elevation_m,
        nullif(trim(s.state), '') as state_code,
        st.name as state_name,
        left(s.station_id, 2) as country_code,
        c.name as country_name,
        coalesce(trim(s.gsn_flag) = 'GSN', false) as is_gsn,
        nullif(trim(s.hcn_crn_flag), '') as climate_network,
        nullif(trim(s.wmo_id), '') as wmo_id,
        s._deleted_at is not null as is_deleted
    from {{ source('raw', 'ghcn_stations') }} as s
    left join {{ source('raw', 'ghcn_countries') }} as c on c.code = left(s.station_id, 2)
    left join {{ source('raw', 'ghcn_states') }} as st on st.code = nullif(trim(s.state), '')
)

{% if is_incremental() %}
select * from new
except
select
    station_id, station_name, latitude, longitude, elevation_m, state_code, state_name,
    country_code, country_name, is_gsn, climate_network, wmo_id, is_deleted
from {{ this }}
{% else %}
select * from new
{% endif %}

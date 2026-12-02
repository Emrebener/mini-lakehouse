{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='daily_weather_id',
        post_hook=[
            "{{ delete_tombstones() }}",
            "alter table {{ this }} set partitioned by (year(obs_date))"
        ]
    )
}}

{#
    A watermark model that recomputes whole station-days: an observation newer than the
    watermark marks its station-day as touched, and every observation of that day is read again.
    On a first build every station-day is touched, so the join is left out.
#}
with
{% if is_incremental() %}
touched as (
    select distinct station_id, obs_date
    from {{ ref('stg_ghcn__observations') }}
    where _updated_at > {{ watermark() }}
),

-- The touched station-days this model already holds: only these can need a tombstone.
held as (
    select t.daily_weather_id
    from {{ this }} as t
    inner join touched using (station_id, obs_date)
),
{% endif %}

obs as (
    select
        s.*,
        (
            not s.is_deleted
            and s.passed_quality_check
            and s.element in ('TMAX', 'TMIN', 'PRCP', 'SNOW', 'SNWD')
        ) as counts
    from {{ ref('stg_ghcn__observations') }} as s
    {% if is_incremental() %}
    inner join touched using (station_id, obs_date)
    {% endif %}
),

daily as (
    select
        station_id || '|' || obs_date as daily_weather_id,
        station_id,
        obs_date,
        max(value) filter (where counts and element = 'TMAX') / 10.0 as tmax_c,
        max(value) filter (where counts and element = 'TMIN') / 10.0 as tmin_c,
        max(value) filter (where counts and element = 'PRCP') / 10.0 as prcp_mm,
        max(value) filter (where counts and element = 'SNOW') as snow_mm,
        max(value) filter (where counts and element = 'SNWD') as snwd_mm,
        max(_updated_at) as _updated_at,
        count(*) filter (where counts) = 0 as _is_deleted
    from obs
    group by station_id, obs_date
)

{#
    A station-day with no valid observation left is a tombstone. It is written only if the model
    holds that row; otherwise there is nothing to delete. The watermark is the newest _updated_at
    of the rows kept, so it does not move past a run whose only changes were deletions, and later
    runs see the same station-days again: without this filter they would insert and delete the
    same tombstones every time. A first build emits no tombstones at all.
#}
select * from daily
where not _is_deleted
{% if is_incremental() %}
    or daily_weather_id in (select daily_weather_id from held)
{% endif %}

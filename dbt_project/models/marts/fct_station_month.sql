{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='station_month_id',
        post_hook="{{ delete_tombstones() }}"
    )
}}

{#
    A difference model: removed station-days leave no timestamp for a watermark, so the whole
    result is recomputed and only the rows that differ are written.

    The sums run on exact decimals. A sum of doubles depends on the order DuckDB's threads add the
    rows in, so an unchanged rebuild would get different last digits and rewrite those rows.
#}
with daily as (
    select
        station_id,
        cast(date_trunc('month', obs_date) as date) as month_start,
        cast(tmax_c as decimal(18, 1)) as tmax_c,
        cast(tmin_c as decimal(18, 1)) as tmin_c,
        cast(prcp_mm as decimal(18, 1)) as prcp_mm,
        snow_mm
    from {{ ref('fct_daily_weather') }}
    where not _is_deleted  -- a tombstone left by an interrupted run: see delete_tombstones.sql
),

new as (
    select
        station_id || '|' || month_start as station_month_id,
        station_id,
        month_start,
        cast(avg(tmax_c) as double) as avg_tmax_c,
        cast(avg(tmin_c) as double) as avg_tmin_c,
        cast(sum(prcp_mm) as double) as total_prcp_mm,
        -- sum() gives a HUGEINT, which Iceberg lacks. A BIGINT would be stored as a 32-bit
        -- INTEGER anyway (dbt-oss 2.0.11, spec 17, M3).
        cast(sum(snow_mm) as integer) as total_snow_mm,
        count(tmax_c) as days_with_tmax,
        count(tmin_c) as days_with_tmin,
        count(prcp_mm) as days_with_prcp,
        count(snow_mm) as days_with_snow
    from daily
    group by station_id, month_start
)

{% if is_incremental() %}
, current as (
    select
        station_month_id, station_id, month_start, avg_tmax_c, avg_tmin_c, total_prcp_mm,
        total_snow_mm, days_with_tmax, days_with_tmin, days_with_prcp, days_with_snow
    from {{ this }}
    where not _is_deleted  -- live rows only: see delete_tombstones.sql
)

select *, false as _is_deleted from (select * from new except select * from current)
union all
-- Station-months the model holds that are no longer in the result: tombstones.
select c.*, true from current as c anti join new as n using (station_month_id)
{% else %}
select *, false as _is_deleted from new
{% endif %}

{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['station_id', 'obs_date', 'element'],
        post_hook="alter table {{ this }} set partitioned by (year(obs_date))"
    )
}}

select
    station_id,
    obs_date,
    element,
    -- RAW holds a BIGINT, but dbt-oss 2.0.11 stores the column as a 32-bit INTEGER (spec 17, M3);
    -- NOAA's values fit.
    data_value::integer as value,
    m_flag as measurement_flag,
    q_flag as quality_flag,
    s_flag as source_flag,
    obs_time,
    q_flag is null as passed_quality_check,
    _deleted_at is not null as is_deleted,
    _updated_at
from {{ source('raw', 'ghcn_daily') }}
{% if is_incremental() %}
where _updated_at > {{ watermark() }}
{% endif %}

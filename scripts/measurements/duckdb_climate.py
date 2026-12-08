"""The climate job's two tables computed by DuckDB in one statement, for the comparison in
docs/measurements.md ("The same job in DuckDB"). At 3 GB and 4 threads it ran out of memory.

Reads lakehouse_full (read only) and writes two Parquet files under .tmp/spark-measure/.

    env LAKEHOUSE_WAREHOUSE=lakehouse_full uv run python scripts/measurements/duckdb_climate.py
"""

import time

from mini_lakehouse.lakehouse import connect
from mini_lakehouse.settings import REPO_ROOT, Settings

OUT = REPO_ROOT / ".tmp" / "spark-measure"
OUT.mkdir(parents=True, exist_ok=True)
settings = Settings.from_env()
assert settings.warehouse == "lakehouse_full", settings.warehouse
con = connect(settings)

STATION_MONTH = f"""
COPY (
    WITH valid AS (
        SELECT station_id, obs_date, element, data_value
        FROM lake.raw.ghcn_daily
        WHERE _deleted_at IS NULL AND q_flag IS NULL
          AND element IN ('TMAX', 'TMIN', 'PRCP', 'SNOW', 'SNWD')
    ),
    days AS (
        SELECT
            station_id,
            obs_date,
            CAST(max(data_value) FILTER (WHERE element = 'TMAX') / 10.0 AS DECIMAL(18, 1)) AS tmax_c,
            CAST(max(data_value) FILTER (WHERE element = 'TMIN') / 10.0 AS DECIMAL(18, 1)) AS tmin_c,
            CAST(max(data_value) FILTER (WHERE element = 'PRCP') / 10.0 AS DECIMAL(18, 1)) AS prcp_mm,
            CAST(max(data_value) FILTER (WHERE element = 'SNOW') AS INTEGER) AS snow_mm
        FROM valid
        GROUP BY station_id, obs_date
    )
    SELECT
        station_id,
        CAST(date_trunc('month', obs_date) AS DATE) AS month_start,
        CAST(avg(tmax_c) AS DOUBLE) AS avg_tmax_c,
        CAST(avg(tmin_c) AS DOUBLE) AS avg_tmin_c,
        CAST(sum(prcp_mm) AS DOUBLE) AS total_prcp_mm,
        CAST(sum(snow_mm) AS INTEGER) AS total_snow_mm,
        CAST(count(tmax_c) AS INTEGER) AS days_with_tmax,
        CAST(count(tmin_c) AS INTEGER) AS days_with_tmin,
        CAST(count(prcp_mm) AS INTEGER) AS days_with_prcp,
        CAST(count(snow_mm) AS INTEGER) AS days_with_snow
    FROM days
    GROUP BY station_id, month_start
) TO '{OUT / "duck_station_month.parquet"}' (FORMAT parquet)
"""

STATION_NORMAL = f"""
COPY (
    SELECT
        station_id,
        month(month_start) AS month,
        avg(avg_tmax_c) AS normal_tmax_c,
        avg(avg_tmin_c) AS normal_tmin_c,
        avg(total_prcp_mm) AS normal_prcp_mm,
        CAST(count(avg_tmax_c) AS INTEGER) AS years_with_tmax,
        CAST(count(avg_tmin_c) AS INTEGER) AS years_with_tmin,
        CAST(count(total_prcp_mm) AS INTEGER) AS years_with_prcp
    FROM read_parquet('{OUT / "duck_station_month.parquet"}')
    WHERE year(month_start) BETWEEN 1991 AND 2020
    GROUP BY station_id, month(month_start)
) TO '{OUT / "duck_station_normal.parquet"}' (FORMAT parquet)
"""

for name, sql in (("station_month", STATION_MONTH), ("station_normal", STATION_NORMAL)):
    start = time.monotonic()
    con.execute(sql)
    rows = con.execute(
        f"SELECT count(*) FROM read_parquet('{OUT / ('duck_' + name + '.parquet')}')"
    ).fetchone()[0]
    print(f"{name}: {rows:,} rows in {time.monotonic() - start:.0f} s", flush=True)
